package history

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/zstd"
)

// The Parquet files of compaction. Their column names are the JSON names
// of Record, Mint and CostPoint, so that the query sidecar reads the compacted
// Parquet and the JSON not yet compacted as one table.
//
// Runs (history/runs/compact/day=…/hour=HH-part-<n>.parquet), one row per
// kept record:
//
//	v                  INT64 (required)
//	uid                STRING (required)
//	name               STRING (required)
//	namespace          STRING (required)
//	project            STRING (null when empty)
//	environment        STRING (null when empty)
//	pipeline           STRING (required)
//	pipelineGeneration INT64 (null when 0)
//	phase              STRING (required)
//	message            STRING (null when empty)
//	summary            STRING (null when empty)
//	failureClass       STRING (null when empty)
//	failedNode         STRING (null when empty)
//	rerunOf            STRING (null when empty)
//	startNode          STRING (null when empty)
//	final              BOOLEAN (required)
//	full               BOOLEAN (required)
//	createdAt          TIMESTAMP(NANOS, not adjusted to UTC) (null when unset)
//	startedAt          TIMESTAMP(NANOS, not adjusted to UTC) (null when unset)
//	endedAt            TIMESTAMP(NANOS, not adjusted to UTC) (null when unset)
//	recordedAt         TIMESTAMP(NANOS, not adjusted to UTC) (required)
//	params             STRING, JSON (null when absent)
//	labels             STRING, JSON object (null when absent)
//	pipelineSpec       STRING, JSON (null when absent)
//	resolved           STRING, JSON array (null when absent)
//	nodes              STRING, JSON array (null when absent)
//	startedBy          STRING, JSON object (required)
//
// Mints (history/mints/compact/day=…/hour=HH-part-<n>.parquet), one row
// per mint:
//
//	ts         TIMESTAMP(NANOS, not adjusted to UTC) (required)
//	namespace  STRING (required)
//	run        STRING (required)
//	node       STRING (required)
//	credential STRING (required)
//	kind       STRING (required)
//	expiry     TIMESTAMP(NANOS, not adjusted to UTC) (null when unset)
//	outcome    STRING (required)
//	chunk      STRING (required): the name of the NDJSON object the mint
//	           came from (<coordinator>-<seq>.ndjson, in the same day), so
//	           that a reader skips the JSON chunks already in Parquet
//
// Cost points (history/cost/compact/day=…/hour=HH-part-<n>.parquet), one
// row per point; a field the JSON leaves out is null, false or 0 here as a
// reader of the JSON takes it:
//
//	v              INT64 (required)
//	ts             TIMESTAMP(NANOS, not adjusted to UTC) (required)
//	line           STRING (required)
//	project        STRING (null when empty)
//	environment    STRING (null when empty)
//	pipeline       STRING (null when empty)
//	queue          STRING (null when empty)
//	run            STRING (null when empty)
//	machine        STRING (null when empty)
//	machineGroup   STRING (null when empty)
//	instanceType   STRING (null when empty)
//	spot           BOOLEAN (required)
//	spotLabel      STRING (null when empty)
//	zone           STRING (null when empty)
//	machineSeconds DOUBLE (required)
//	amountMicros   INT64 (null when unpriced, which is not 0)
//	currency       STRING (null when empty)
//	chunk          STRING (required), as for mints
//
// Timestamps are Unix nanoseconds of UTC instants. They are marked "not
// adjusted to UTC" because DuckDB reads that kind as TIMESTAMP_NS, with
// every nanosecond kept; the adjusted kind it reads as TIMESTAMPTZ, in
// microseconds, which would lose the nanoseconds that order the records
// of a run and de-duplicate them by (uid, recordedAt).
type runRow struct {
	V                  int64  `parquet:"v"`
	UID                string `parquet:"uid"`
	Name               string `parquet:"name"`
	Namespace          string `parquet:"namespace"`
	Project            string `parquet:"project,optional"`
	Environment        string `parquet:"environment,optional"`
	Pipeline           string `parquet:"pipeline"`
	PipelineGeneration int64  `parquet:"pipelineGeneration,optional"`
	Phase              string `parquet:"phase"`
	Message            string `parquet:"message,optional"`
	Summary            string `parquet:"summary,optional"`
	FailureClass       string `parquet:"failureClass,optional"`
	FailedNode         string `parquet:"failedNode,optional"`
	RerunOf            string `parquet:"rerunOf,optional"`
	StartNode          string `parquet:"startNode,optional"`
	Final              bool   `parquet:"final"`
	Full               bool   `parquet:"full"`
	CreatedAt          *int64 `parquet:"createdAt,optional,timestamp(nanosecond:local)"`
	StartedAt          *int64 `parquet:"startedAt,optional,timestamp(nanosecond:local)"`
	EndedAt            *int64 `parquet:"endedAt,optional,timestamp(nanosecond:local)"`
	RecordedAt         int64  `parquet:"recordedAt,timestamp(nanosecond:local)"`
	Params             string `parquet:"params,optional"`
	Labels             string `parquet:"labels,optional"`
	PipelineSpec       string `parquet:"pipelineSpec,optional"`
	Resolved           string `parquet:"resolved,optional"`
	Nodes              string `parquet:"nodes,optional"`
	StartedBy          string `parquet:"startedBy"`
}

// mintRow is one row of a mints Parquet file (see runRow).
type mintRow struct {
	TS         int64  `parquet:"ts,timestamp(nanosecond:local)"`
	Namespace  string `parquet:"namespace"`
	Run        string `parquet:"run"`
	Node       string `parquet:"node"`
	Credential string `parquet:"credential"`
	Kind       string `parquet:"kind"`
	Expiry     *int64 `parquet:"expiry,optional,timestamp(nanosecond:local)"`
	Outcome    string `parquet:"outcome"`
	Chunk      string `parquet:"chunk"`
}

// costRow is one row of a cost Parquet file (see runRow).
type costRow struct {
	V              int64   `parquet:"v"`
	TS             int64   `parquet:"ts,timestamp(nanosecond:local)"`
	Line           string  `parquet:"line"`
	Project        string  `parquet:"project,optional"`
	Environment    string  `parquet:"environment,optional"`
	Pipeline       string  `parquet:"pipeline,optional"`
	Queue          string  `parquet:"queue,optional"`
	Run            string  `parquet:"run,optional"`
	Machine        string  `parquet:"machine,optional"`
	MachineGroup   string  `parquet:"machineGroup,optional"`
	InstanceType   string  `parquet:"instanceType,optional"`
	Spot           bool    `parquet:"spot"`
	SpotLabel      string  `parquet:"spotLabel,optional"`
	Zone           string  `parquet:"zone,optional"`
	MachineSeconds float64 `parquet:"machineSeconds"`
	AmountMicros   *int64  `parquet:"amountMicros,optional"`
	Currency       string  `parquet:"currency,optional"`
	Chunk          string  `parquet:"chunk"`
}

func nanosOf(t *time.Time) *int64 {
	if t == nil {
		return nil
	}
	n := t.UnixNano()
	return &n
}

func nanosTime(n *int64) *time.Time {
	if n == nil {
		return nil
	}
	t := time.Unix(0, *n).UTC()
	return &t
}

// jsonColumn is v as JSON; "" (null) when v is empty, as encoding/json's
// omitempty leaves it out of the record.
func jsonColumn(v any, empty bool) (string, error) {
	if empty {
		return "", nil
	}
	data, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func newRunRow(r Record) (runRow, error) {
	row := runRow{
		V: int64(r.V), UID: r.UID, Name: r.Name, Namespace: r.Namespace, Project: r.Project,
		Environment: r.Environment, Pipeline: r.Pipeline, PipelineGeneration: r.PipelineGeneration,
		Phase: r.Phase, Message: r.Message, Summary: r.Summary, FailureClass: r.FailureClass,
		FailedNode: r.FailedNode, RerunOf: r.RerunOf, StartNode: r.StartNode, Final: r.Final, Full: r.Full,
		CreatedAt: nanosOf(r.CreatedAt), StartedAt: nanosOf(r.StartedAt), EndedAt: nanosOf(r.EndedAt),
		RecordedAt: r.RecordedAt.UnixNano(),
	}
	var err error
	cols := []struct {
		dst   *string
		v     any
		empty bool
	}{
		{&row.Params, r.Params, len(r.Params) == 0},
		{&row.Labels, r.Labels, len(r.Labels) == 0},
		{&row.PipelineSpec, r.PipelineSpec, r.PipelineSpec == nil},
		{&row.Resolved, r.Resolved, len(r.Resolved) == 0},
		{&row.Nodes, r.Nodes, len(r.Nodes) == 0},
		{&row.StartedBy, r.StartedBy, false},
	}
	for _, c := range cols {
		if *c.dst, err = jsonColumn(c.v, c.empty); err != nil {
			return runRow{}, fmt.Errorf("history: encoding a column of run record %s: %w", r.UID, err)
		}
	}
	return row, nil
}

func (row runRow) record() (Record, error) {
	r := Record{
		V: int(row.V), UID: row.UID, Name: row.Name, Namespace: row.Namespace, Project: row.Project,
		Environment: row.Environment, Pipeline: row.Pipeline, PipelineGeneration: row.PipelineGeneration,
		Phase: row.Phase, Message: row.Message, Summary: row.Summary, FailureClass: row.FailureClass,
		FailedNode: row.FailedNode, RerunOf: row.RerunOf, StartNode: row.StartNode, Final: row.Final, Full: row.Full,
		CreatedAt: nanosTime(row.CreatedAt), StartedAt: nanosTime(row.StartedAt), EndedAt: nanosTime(row.EndedAt),
		RecordedAt: time.Unix(0, row.RecordedAt).UTC(),
	}
	if row.Params != "" {
		r.Params = json.RawMessage(row.Params)
	}
	cols := []struct {
		src string
		dst any
	}{
		{row.Labels, &r.Labels},
		{row.PipelineSpec, &r.PipelineSpec},
		{row.Resolved, &r.Resolved},
		{row.Nodes, &r.Nodes},
		{row.StartedBy, &r.StartedBy},
	}
	for _, c := range cols {
		if c.src == "" {
			continue
		}
		if err := json.Unmarshal([]byte(c.src), c.dst); err != nil {
			return Record{}, fmt.Errorf("history: decoding a column of run record %s: %w", row.UID, err)
		}
	}
	return r, nil
}

func newMintRow(m Mint, chunk string) mintRow {
	return mintRow{TS: m.TS.UnixNano(), Namespace: m.Namespace, Run: m.Run, Node: m.Node,
		Credential: m.Credential, Kind: m.Kind, Expiry: nanosOf(m.Expiry), Outcome: m.Outcome, Chunk: chunk}
}

func (row mintRow) mint() Mint {
	return Mint{TS: time.Unix(0, row.TS).UTC(), Namespace: row.Namespace, Run: row.Run, Node: row.Node,
		Credential: row.Credential, Kind: row.Kind, Expiry: nanosTime(row.Expiry), Outcome: row.Outcome}
}

func newCostRow(p CostPoint, chunk string) costRow {
	return costRow{V: int64(p.V), TS: p.TS.UnixNano(), Line: p.Line, Project: p.Project, Environment: p.Environment,
		Pipeline: p.Pipeline, Queue: p.Queue, Run: p.Run, Machine: p.Machine, MachineGroup: p.MachineGroup,
		InstanceType: p.InstanceType, Spot: p.Spot, SpotLabel: p.SpotLabel, Zone: p.Zone,
		MachineSeconds: p.MachineSeconds, AmountMicros: p.AmountMicros, Currency: p.Currency, Chunk: chunk}
}

func (row costRow) point() CostPoint {
	return CostPoint{V: int(row.V), TS: time.Unix(0, row.TS).UTC(), Line: row.Line, Project: row.Project,
		Environment: row.Environment, Pipeline: row.Pipeline, Queue: row.Queue, Run: row.Run, Machine: row.Machine,
		MachineGroup: row.MachineGroup, InstanceType: row.InstanceType, Spot: row.Spot, SpotLabel: row.SpotLabel,
		Zone: row.Zone, MachineSeconds: row.MachineSeconds, AmountMicros: row.AmountMicros, Currency: row.Currency}
}

// encodeParquet writes rows as one zstd-compressed Parquet file.
func encodeParquet[T any](rows []T) ([]byte, error) {
	var buf bytes.Buffer
	if err := parquet.Write(&buf, rows, parquet.Compression(&zstd.Codec{})); err != nil {
		return nil, fmt.Errorf("history: writing parquet: %w", err)
	}
	return buf.Bytes(), nil
}

// decodeParquet reads every row of a Parquet file.
func decodeParquet[T any](data []byte) ([]T, error) {
	rows, err := parquet.Read[T](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, fmt.Errorf("history: reading parquet: %w", err)
	}
	return rows, nil
}

// ReadRunsParquet reads the run records of a compacted runs Parquet file.
func ReadRunsParquet(data []byte) ([]Record, error) {
	rows, err := decodeParquet[runRow](data)
	if err != nil {
		return nil, err
	}
	out := make([]Record, 0, len(rows))
	for _, row := range rows {
		r, err := row.record()
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

// ReadMintsParquet reads the mint audits of a compacted mints Parquet
// file.
func ReadMintsParquet(data []byte) ([]Mint, error) {
	rows, err := decodeParquet[mintRow](data)
	if err != nil {
		return nil, err
	}
	out := make([]Mint, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.mint())
	}
	return out, nil
}

// ReadCostParquet reads the cost points of a compacted cost Parquet file.
func ReadCostParquet(data []byte) ([]CostPoint, error) {
	rows, err := decodeParquet[costRow](data)
	if err != nil {
		return nil, err
	}
	out := make([]CostPoint, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.point())
	}
	return out, nil
}
