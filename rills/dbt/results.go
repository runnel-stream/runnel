package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"runnel.stream/runnel/rills/internal/rill"
)

// row is one line of output: what became of one node of the project.
type row struct {
	UniqueID      string  `json:"uniqueId"`
	ResourceType  string  `json:"resourceType"`
	Name          string  `json:"name"`
	Status        string  `json:"status"`
	ExecutionTime float64 `json:"executionTimeSeconds"`
	Message       *string `json:"message"`
	RowsAffected  *int64  `json:"rowsAffected,omitempty"`
	Failures      *int64  `json:"failures,omitempty"`
}

// runResults is what the rill reads of target/run_results.json.
type runResults struct {
	Results []struct {
		UniqueID        string  `json:"unique_id"`
		Status          string  `json:"status"`
		ExecutionTime   float64 `json:"execution_time"`
		Message         *string `json:"message"`
		Failures        *int64  `json:"failures"`
		AdapterResponse struct {
			RowsAffected json.RawMessage `json:"rows_affected"`
		} `json:"adapter_response"`
	} `json:"results"`
}

var errNoResults = errors.New("dbt wrote no run_results.json")

// readResults reads the rows of dbt's run_results.json, in dbt's order.
func readResults(name string, scrub *scrubber) ([]row, error) {
	b, err := os.ReadFile(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, errNoResults
	}
	if err != nil {
		return nil, err
	}
	var results runResults
	if err := json.Unmarshal(b, &results); err != nil {
		return nil, fmt.Errorf("dbt's run_results.json cannot be read: %w", err)
	}
	rows := make([]row, 0, len(results.Results))
	for _, r := range results.Results {
		kind, name := splitID(r.UniqueID)
		out := row{UniqueID: r.UniqueID, ResourceType: kind, Name: name, Status: r.Status, ExecutionTime: r.ExecutionTime, Failures: r.Failures}
		if r.Message != nil {
			m := scrub.scrub(*r.Message)
			out.Message = &m
		}
		// PostgreSQL's adapter gives -1 for a statement that has no such
		// number, such as CREATE VIEW.
		if n, err := strconv.ParseInt(string(r.AdapterResponse.RowsAffected), 10, 64); err == nil && n >= 0 {
			out.RowsAffected = &n
		}
		rows = append(rows, out)
	}
	return rows, nil
}

// testHashRE is what dbt adds to the ID of a generic test.
var testHashRE = regexp.MustCompile(`\.[0-9a-f]{10}$`)

// splitID splits an ID such as model.shop.orders or
// test.shop.unique_orders_id.fed79b3a6e into the type and the name.
func splitID(id string) (kind, name string) {
	parts := strings.SplitN(id, ".", 3)
	if len(parts) < 3 {
		return parts[0], id
	}
	name = parts[2]
	if parts[0] == "test" {
		name = testHashRE.ReplaceAllString(name, "")
	}
	return parts[0], name
}

func writeRows(w io.Writer, rows []row) error {
	out := bufio.NewWriterSize(w, 64<<10)
	for _, r := range rows {
		b, err := rill.Marshal(r)
		if err != nil {
			return err
		}
		if _, err := out.Write(append(b, '\n')); err != nil {
			return fmt.Errorf("writing: %w", err)
		}
	}
	if err := out.Flush(); err != nil {
		return fmt.Errorf("writing: %w", err)
	}
	return nil
}

// failed says whether the row is a failure. A status this version does not
// know counts as one: it is only logged.
func (r row) failed() bool {
	return !slices.Contains([]string{"success", "pass", "warn", "skipped", "no-op"}, r.Status)
}

// String is the row as one line of the log.
func (r row) String() string {
	s := fmt.Sprintf("%s %s: %s", r.ResourceType, r.Name, r.Status)
	if r.Message != nil {
		s += ": " + oneLine(*r.Message)
	}
	return s
}

// maxMessage is the most of a message that goes into one line of the log.
const maxMessage = 4000

// oneLine is text without its line ends, cut to maxMessage bytes.
func oneLine(text string) string {
	text = strings.Join(strings.Fields(text), " ")
	if len(text) <= maxMessage {
		return text
	}
	n := maxMessage
	for !utf8.RuneStart(text[n]) {
		n--
	}
	return text[:n] + "…"
}
