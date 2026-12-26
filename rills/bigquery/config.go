package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"cloud.google.com/go/bigquery"
)

// The modes.
const (
	modeQuery = "query"
	modeLoad  = "load"
)

// What load does with the rows a table has already.
const (
	writeAppend   = "append"
	writeTruncate = "truncate"
	writeEmpty    = "empty"
)

// Whether load makes a table that is not there.
const (
	createNever    = "never"
	createIfNeeded = "ifNeeded"
)

const maxTimeoutMs = 86_400_000

type config struct {
	Project  string `json:"project"`
	Location string `json:"location"`
	Mode     string `json:"mode"`

	Query  string                     `json:"query"`
	Params map[string]json.RawMessage `json:"params"`
	// MaximumBytesBilled is nil when it is not set: 0 is refused, since it
	// would read as "nothing" and mean "no limit".
	MaximumBytesBilled *int64 `json:"maximumBytesBilled"`
	DryRun             bool   `json:"dryRun"`

	Dataset             string   `json:"dataset"`
	Table               string   `json:"table"`
	WriteDisposition    string   `json:"writeDisposition"`
	CreateDisposition   string   `json:"createDisposition"`
	Autodetect          bool     `json:"autodetect"`
	Schema              []column `json:"schema"`
	IgnoreUnknownValues bool     `json:"ignoreUnknownValues"`
	MaxBadRecords       int64    `json:"maxBadRecords"`

	TimeoutMs int `json:"timeoutMs"`
}

// column is a column of schema.
type column struct {
	Name string `json:"name"`
	Type string `json:"type"`
	Mode string `json:"mode"`
}

var (
	// A project ID, of an old project with its domain before it.
	projectRE  = regexp.MustCompile(`^([a-z0-9][a-z0-9.-]*\.[a-z]+:)?[a-z][a-z0-9-]{4,28}[a-z0-9]$`)
	locationRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9-]{0,62}$`)
	datasetRE  = regexp.MustCompile(`^[A-Za-z0-9_]+$`)
	// A table's name: letters, marks, digits, connectors, dashes and spaces,
	// and the partition it may name (orders$20261224).
	tableRE  = regexp.MustCompile(`^[\pL\pM\pN\p{Pc}\p{Pd}\p{Zs}]+(\$[0-9]{4,10})?$`)
	columnRE = regexp.MustCompile(`^[\pL_][\pL\pM\pN_ -]{0,299}$`)
)

// maxNameBytes is the longest dataset or table name.
const maxNameBytes = 1024

// columnTypes are the types of schema, by both names BigQuery has for them.
var columnTypes = map[string]bigquery.FieldType{
	"STRING": bigquery.StringFieldType, "BYTES": bigquery.BytesFieldType,
	"INT64": bigquery.IntegerFieldType, "INTEGER": bigquery.IntegerFieldType,
	"FLOAT64": bigquery.FloatFieldType, "FLOAT": bigquery.FloatFieldType,
	"BOOL": bigquery.BooleanFieldType, "BOOLEAN": bigquery.BooleanFieldType,
	"NUMERIC": bigquery.NumericFieldType, "BIGNUMERIC": bigquery.BigNumericFieldType,
	"DATE": bigquery.DateFieldType, "TIME": bigquery.TimeFieldType,
	"DATETIME": bigquery.DateTimeFieldType, "TIMESTAMP": bigquery.TimestampFieldType,
	"JSON": bigquery.JSONFieldType, "GEOGRAPHY": bigquery.GeographyFieldType,
}

// check validates c and fills in its defaults.
func (c *config) check() error {
	if c.Project == "" {
		return errors.New("config: project is required: the project that runs the job and is billed for it")
	}
	if !projectRE.MatchString(c.Project) {
		return fmt.Errorf("config: project %q is not a project ID (6 to 30 lower-case letters, digits and hyphens, a letter first; not the project's name or number)", c.Project)
	}
	if c.Location != "" && !locationRE.MatchString(c.Location) {
		return fmt.Errorf("config: location %q is not a location such as EU or europe-west1", c.Location)
	}
	if t := c.TimeoutMs; t < 0 || t > maxTimeoutMs {
		return fmt.Errorf("config: timeoutMs is %d, want 0 to %d", t, maxTimeoutMs)
	}
	switch c.Mode {
	case modeQuery:
		return c.checkQuery()
	case modeLoad:
		return c.checkLoad()
	case "":
		return errors.New("config: mode is required: query or load")
	}
	return fmt.Errorf("config: mode %q is not query or load", c.Mode)
}

// given is a field of the config and whether it says something.
type given struct {
	name string
	set  bool
}

// refuse fails on the first field that is set and belongs to the other
// mode. Fields with a default (writeDisposition, createDisposition) are left
// alone, since a form may write it.
func (c *config) refuse(fields ...given) error {
	for _, f := range fields {
		if f.set {
			return fmt.Errorf("config: %s is not for mode %s", f.name, c.Mode)
		}
	}
	return nil
}

func (c *config) checkQuery() error {
	if err := c.refuse(given{"dataset", c.Dataset != ""}, given{"table", c.Table != ""}, given{"autodetect", c.Autodetect},
		given{"schema", len(c.Schema) > 0}, given{"ignoreUnknownValues", c.IgnoreUnknownValues}, given{"maxBadRecords", c.MaxBadRecords != 0}); err != nil {
		return err
	}
	if strings.TrimSpace(c.Query) == "" {
		return errors.New("config: query is required in mode query")
	}
	if m := c.MaximumBytesBilled; m != nil && *m < 1 {
		return fmt.Errorf("config: maximumBytesBilled is %d, want at least 1 (leave it out for no limit)", *m)
	}
	_, err := c.parameters()
	return err
}

func (c *config) checkLoad() error {
	if err := c.refuse(given{"query", c.Query != ""}, given{"params", len(c.Params) > 0},
		given{"maximumBytesBilled", c.MaximumBytesBilled != nil}, given{"dryRun", c.DryRun}); err != nil {
		return err
	}
	if c.Dataset == "" || c.Table == "" {
		return errors.New("config: dataset and table are required in mode load")
	}
	if len(c.Dataset) > maxNameBytes || !datasetRE.MatchString(c.Dataset) {
		return fmt.Errorf("config: dataset %q is not a dataset's name (letters, digits and _, at most 1024), without its project", c.Dataset)
	}
	if !utf8.ValidString(c.Table) || len(c.Table) > maxNameBytes || !tableRE.MatchString(c.Table) {
		return fmt.Errorf("config: table %q is not a table's name (letters, digits, _, - and spaces, at most %d bytes), without its dataset", c.Table, maxNameBytes)
	}
	switch c.WriteDisposition {
	case "":
		c.WriteDisposition = writeAppend
	case writeAppend, writeTruncate, writeEmpty:
	default:
		return fmt.Errorf("config: writeDisposition %q is not append, truncate or empty", c.WriteDisposition)
	}
	switch c.CreateDisposition {
	case "":
		c.CreateDisposition = createNever
	case createNever, createIfNeeded:
	default:
		return fmt.Errorf("config: createDisposition %q is not never or ifNeeded", c.CreateDisposition)
	}
	switch hasSchema := len(c.Schema) > 0; {
	case c.CreateDisposition == createNever && (c.Autodetect || hasSchema):
		return errors.New("config: autodetect and schema are for createDisposition ifNeeded: with never the table's own columns count")
	case c.CreateDisposition == createIfNeeded && c.Autodetect == hasSchema:
		return errors.New("config: createDisposition ifNeeded needs either autodetect: true or a schema, for the table it makes")
	}
	if c.MaxBadRecords < 0 || c.MaxBadRecords > 1<<31-1 {
		return fmt.Errorf("config: maxBadRecords is %d, want 0 to %d", c.MaxBadRecords, 1<<31-1)
	}
	_, err := c.schema()
	return err
}

// schema is the config's schema for the client; nil without one.
func (c *config) schema() (bigquery.Schema, error) {
	var out bigquery.Schema
	seen := map[string]bool{}
	for i, col := range c.Schema {
		if !columnRE.MatchString(col.Name) {
			return nil, fmt.Errorf("config: schema[%d]: name %q is not a column's name", i, col.Name)
		}
		if low := strings.ToLower(col.Name); seen[low] {
			return nil, fmt.Errorf("config: schema[%d]: %q is given twice (case does not count)", i, col.Name)
		} else {
			seen[low] = true
		}
		f := &bigquery.FieldSchema{Name: col.Name}
		var ok bool
		if f.Type, ok = columnTypes[strings.ToUpper(col.Type)]; !ok {
			return nil, fmt.Errorf("config: schema[%d]: type %q is not a type of schema (for a STRUCT use autodetect, or make the table first)", i, col.Type)
		}
		switch strings.ToUpper(col.Mode) {
		case "", "NULLABLE":
		case "REQUIRED":
			f.Required = true
		case "REPEATED":
			f.Repeated = true
		default:
			return nil, fmt.Errorf("config: schema[%d]: mode %q is not NULLABLE, REQUIRED or REPEATED", i, col.Mode)
		}
		out = append(out, f)
	}
	return out, nil
}

func (c *config) timeout() time.Duration { return time.Duration(c.TimeoutMs) * time.Millisecond }
