package history

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/internal/objstore"
)

// Layout under <prefix>/history/, a sibling of the namespace folders, so
// the run-data sweep never touches it. Folders are Hive-style (day=...)
// so DuckDB prunes by day; day is the UTC day of a record's RecordedAt.
// Every object is create-only and no key is also a directory.
const (
	dayFormat     = "2006-01-02"
	nanosDigits   = 20
	attemptDigits = 6
	seqDigits     = 12
)

func historyDir(prefix string) string { return prefix + "/history/" }

func day(t time.Time) string { return t.UTC().Format(dayFormat) }

// RunDayPrefix is the folder of the run records written on t's UTC day:
// <prefix>/history/runs/day=YYYY-MM-DD/
func RunDayPrefix(prefix string, t time.Time) string {
	return historyDir(prefix) + "runs/day=" + day(t) + "/"
}

// RunKey is the key of run record r:
// <prefix>/history/runs/day=YYYY-MM-DD/<uid>/<recordedAt unix-nanos %020d>.json
func RunKey(prefix string, r Record) string {
	return fmt.Sprintf("%s%s/%0*d.json", RunDayPrefix(prefix, r.RecordedAt), r.UID, nanosDigits, r.RecordedAt.UnixNano())
}

// CompactKey is the key of part n of the Parquet file of hour (0-23) of
// t's UTC day: <prefix>/history/runs/compact/day=YYYY-MM-DD/hour=HH-part-<n>.parquet
func CompactKey(prefix string, t time.Time, hour, part int) string {
	return fmt.Sprintf("%sruns/compact/day=%s/hour=%02d-part-%d.parquet", historyDir(prefix), day(t), hour, part)
}

// MintCompactKey is the key of part n of the Parquet file of the mint
// audits of hour (0-23) of t's UTC day:
// <prefix>/history/mints/compact/day=YYYY-MM-DD/hour=HH-part-<n>.parquet
func MintCompactKey(prefix string, t time.Time, hour, part int) string {
	return fmt.Sprintf("%smints/compact/day=%s/hour=%02d-part-%d.parquet", historyDir(prefix), day(t), hour, part)
}

// MintKey is the key of a coordinator's chunk seq of mint audits written
// on t's UTC day: <prefix>/history/mints/day=YYYY-MM-DD/<coordinator>-<seq>.ndjson
func MintKey(prefix string, t time.Time, coordinator string, seq int64) string {
	return fmt.Sprintf("%smints/day=%s/%s-%d.ndjson", historyDir(prefix), day(t), coordinator, seq)
}

// CostCompactKey is the key of part n of the Parquet file of the cost
// points of hour (0-23) of t's UTC day:
// <prefix>/history/cost/compact/day=YYYY-MM-DD/hour=HH-part-<n>.parquet
func CostCompactKey(prefix string, t time.Time, hour, part int) string {
	return fmt.Sprintf("%scost/compact/day=%s/hour=%02d-part-%d.parquet", historyDir(prefix), day(t), hour, part)
}

// CostKey is the key of a coordinator's chunk seq of cost points written
// on t's UTC day: <prefix>/history/cost/day=YYYY-MM-DD/<coordinator>-<seq>.ndjson
func CostKey(prefix string, t time.Time, coordinator string, seq int64) string {
	return fmt.Sprintf("%scost/day=%s/%s-%d.ndjson", historyDir(prefix), day(t), coordinator, seq)
}

// attemptDir is <prefix>/history/<kind>/<ns>/<uid>/<node>/<attempt %06d>/<slot>/
func attemptDir(prefix, kind, ns, uid, node string, attempt int32, slot string) string {
	return fmt.Sprintf("%s%s/%s/%s/%s/%0*d/%s/", historyDir(prefix), kind, ns, uid, node, attemptDigits, attempt, slot)
}

// LogChunkKey is the key of a chunk of log lines of one node attempt and
// slot, starting at line firstSeq:
// <prefix>/history/logs/<ns>/<uid>/<node>/<attempt %06d>/<slot>/<first-seq %012d>.ndjson
func LogChunkKey(prefix, ns, uid, node string, attempt int32, slot string, firstSeq int64) string {
	return fmt.Sprintf("%s%0*d.ndjson", attemptDir(prefix, "logs", ns, uid, node, attempt, slot), seqDigits, firstSeq)
}

// LogMergedKey is the key of the merged, zstd-compressed log of one node
// attempt and slot, lines firstSeq to lastSeq:
// .../<slot>/merged-<first-seq %012d>-<last-seq %012d>.ndjson.zst
func LogMergedKey(prefix, ns, uid, node string, attempt int32, slot string, firstSeq, lastSeq int64) string {
	return fmt.Sprintf("%smerged-%0*d-%0*d.ndjson.zst", attemptDir(prefix, "logs", ns, uid, node, attempt, slot),
		seqDigits, firstSeq, seqDigits, lastSeq)
}

// SampleKey is the key of a chunk of resource samples of one node attempt
// and slot, starting at sample firstSeq:
// <prefix>/history/samples/<ns>/<uid>/<node>/<attempt %06d>/<slot>/<first-seq %012d>.ndjson
func SampleKey(prefix, ns, uid, node string, attempt int32, slot string, firstSeq int64) string {
	return fmt.Sprintf("%s%0*d.ndjson", attemptDir(prefix, "samples", ns, uid, node, attempt, slot), seqDigits, firstSeq)
}

// LogRunDir is the folder of every log of one run:
// <prefix>/history/logs/<ns>/<uid>/
func LogRunDir(prefix, ns, uid string) string {
	return fmt.Sprintf("%slogs/%s/%s/", historyDir(prefix), ns, uid)
}

// LogAttemptDir is the folder of the log chunks and merged logs of one
// node attempt and slot: <prefix>/history/logs/<ns>/<uid>/<node>/<attempt %06d>/<slot>/
func LogAttemptDir(prefix, ns, uid, node string, attempt int32, slot string) string {
	return attemptDir(prefix, "logs", ns, uid, node, attempt, slot)
}

// SampleAttemptDir is the folder of the sample chunks of one node attempt
// and slot: <prefix>/history/samples/<ns>/<uid>/<node>/<attempt %06d>/<slot>/
func SampleAttemptDir(prefix, ns, uid, node string, attempt int32, slot string) string {
	return attemptDir(prefix, "samples", ns, uid, node, attempt, slot)
}

// NodeDir is the folder of every attempt of one node's logs (kind "logs")
// or samples (kind "samples"): <prefix>/history/<kind>/<ns>/<uid>/<node>/
func NodeDir(prefix, kind, ns, uid, node string) string {
	return fmt.Sprintf("%s%s/%s/%s/%s/", historyDir(prefix), kind, ns, uid, node)
}

// ParseAttemptFolder reads the attempt folder name of a key below NodeDir
// ("<attempt %06d>"); false for anything else.
func ParseAttemptFolder(name string) (int32, bool) {
	if len(name) != attemptDigits || strings.Trim(name, "0123456789") != "" {
		return 0, false
	}
	n, err := strconv.ParseInt(name, 10, 32)
	return int32(n), err == nil
}

// ParseLogObject reads the name (after its attempt and slot folder) of a
// log chunk ("<first %012d>.ndjson", last 0) or merged log
// ("merged-<first %012d>-<last %012d>.ndjson.zst"); false for anything
// else.
func ParseLogObject(name string) (first, last int64, merged, ok bool) {
	return parseChunkName(name)
}

// chunkObject is a chunk or merged object of an attempt folder, as its
// name tells: lines first to last (last is 0 for a chunk, whose name
// tells only its first line).
type chunkObject struct {
	objstore.ObjectInfo
	first, last int64
	merged      bool
}

// parseChunkName reads the name (the part of a key after its attempt
// folder) of a chunk, "<first %012d>.ndjson", or of a merged log,
// "merged-<first %012d>-<last %012d>.ndjson.zst"; false for anything else.
func parseChunkName(name string) (first, last int64, merged, ok bool) {
	if rest, found := strings.CutPrefix(name, "merged-"); found {
		rest, found = strings.CutSuffix(rest, ".ndjson.zst")
		a, b, two := strings.Cut(rest, "-")
		if !found || !two {
			return 0, 0, false, false
		}
		first, okA := parseSeq(a)
		last, okB := parseSeq(b)
		return first, last, true, okA && okB && first <= last
	}
	rest, found := strings.CutSuffix(name, ".ndjson")
	if !found {
		return 0, 0, false, false
	}
	first, ok = parseSeq(rest)
	return first, 0, false, ok
}

// parseSeq reads a sequence number written %012d.
func parseSeq(s string) (int64, bool) {
	if len(s) < seqDigits {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil
}

// chunkObjects returns the chunks and merged objects among objs, the
// listing of an attempt folder dir, ordered by first line (a merged
// object before a chunk of the same first line).
func chunkObjects(dir string, objs []objstore.ObjectInfo) []chunkObject {
	var out []chunkObject
	for _, o := range objs {
		name, found := strings.CutPrefix(o.Key, dir)
		if !found || strings.Contains(name, "/") {
			continue
		}
		first, last, merged, ok := parseChunkName(name)
		if ok {
			out = append(out, chunkObject{ObjectInfo: o, first: first, last: last, merged: merged})
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].first != out[j].first {
			return out[i].first < out[j].first
		}
		return out[i].merged && !out[j].merged
	})
	return out
}

// The index of full run records, written by the coordinator's writer
// beside each full record (Writer.PutRun), every object empty and
// create-only, so that a run's newest full record is found without a
// query engine (Finder):
//
//	<prefix>/history/index/uid/<uid>/<recordedAt unix-nanos %020d>
//	<prefix>/history/index/name/<ns>/<name>/<createdAt unix-nanos %020d>-<uid>
//	<prefix>/history/index/since   (body: RFC 3339 time the index began)
//	<prefix>/history/index/complete (body: RFC 3339 time Backfill finished)
//
// The recordedAt of a uid entry names the record's key, and its hour the
// Parquet part it is compacted into. since is written once, before the
// first entry, by the writer's clock: records recorded from then on all
// have entries. complete is written once Backfill has indexed the records
// of before.
func indexDir(prefix string) string { return historyDir(prefix) + "index/" }

// IndexUIDPrefix is the folder of the index entries of uid's full
// records: <prefix>/history/index/uid/<uid>/
func IndexUIDPrefix(prefix, uid string) string { return indexDir(prefix) + "uid/" + uid + "/" }

// IndexUIDKey is the index entry of the full record of uid recorded at t.
func IndexUIDKey(prefix, uid string, t time.Time) string {
	return fmt.Sprintf("%s%0*d", IndexUIDPrefix(prefix, uid), nanosDigits, t.UnixNano())
}

// IndexNamePrefix is the folder of the index entries of the runs named
// name in namespace ns: <prefix>/history/index/name/<ns>/<name>/
func IndexNamePrefix(prefix, ns, name string) string {
	return indexDir(prefix) + "name/" + ns + "/" + name + "/"
}

// IndexNameKey is the index entry of run uid named name in ns, created
// at created: its entries sort by creation.
func IndexNameKey(prefix, ns, name string, created time.Time, uid string) string {
	return fmt.Sprintf("%s%0*d-%s", IndexNamePrefix(prefix, ns, name), nanosDigits, created.UnixNano(), uid)
}

// IndexSinceKey is the object holding when the index began.
func IndexSinceKey(prefix string) string { return indexDir(prefix) + "since" }

// IndexCompleteKey is the object written once every record written before
// the index is indexed (Backfill).
func IndexCompleteKey(prefix string) string { return indexDir(prefix) + "complete" }

// SpanRunDir is the folder of the trace spans of one run:
// <prefix>/history/spans/<ns>/<uid>/
func SpanRunDir(prefix, ns, uid string) string {
	return historyDir(prefix) + "spans/" + ns + "/" + uid + "/"
}

// SpanKey is the key of a chunk of spans of one run written by writer,
// whose first span has sequence number firstSeq (%012d is a minimum
// width): <prefix>/history/spans/<ns>/<uid>/<writer>-<first-seq %012d>.ndjson
func SpanKey(prefix, ns, uid, writer string, firstSeq int64) string {
	return fmt.Sprintf("%s%s-%0*d.ndjson", SpanRunDir(prefix, ns, uid), writer, seqDigits, firstSeq)
}
