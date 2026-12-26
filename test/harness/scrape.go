package harness

import (
	"fmt"
	"strconv"
	"strings"

	"runnel.stream/runnel/internal/names"
)

// The coordinator's store request histogram as its Prometheus endpoint
// names it (the OpenTelemetry name plus unit; one _count series per op
// and outcome), and the label that names the operation.
const (
	storeRequestsCount = names.Product + "_store_request_duration_seconds_count"
	labelStoreOp       = "op"
)

// StoreRequests returns how many object store requests coordinator i has
// made since it started, by operation (objstore.OpGet, OpPut, ...), summed
// over outcomes, from its scrape.
func (c *Cluster) StoreRequests(i int) map[string]uint64 {
	c.t.Helper()
	n, err := StoreRequestsOf(c.Scrape(i))
	if err != nil {
		c.t.Fatalf("harness: coordinator %d: %v", i, err)
	}
	return n
}

// StoreRequestsOf returns the store requests counted in a coordinator's
// scrape by operation, summed over outcomes. Other labels (the otel_scope_*
// ones) are ignored.
func StoreRequestsOf(scrape string) (map[string]uint64, error) {
	out := map[string]uint64{}
	err := eachSample(scrape, func(name string, labels map[string]string, v float64) {
		if name == storeRequestsCount {
			out[labels[labelStoreOp]] += uint64(v)
		}
	})
	return out, err
}

// ScrapeSum returns the sum of the samples of metric in scrape (Prometheus
// text format) whose labels include every pair of match; their other
// labels are ignored. A metric without matching samples sums to 0.
func ScrapeSum(scrape, metric string, match map[string]string) (float64, error) {
	var sum float64
	err := eachSample(scrape, func(name string, labels map[string]string, v float64) {
		if name != metric {
			return
		}
		for k, want := range match {
			if labels[k] != want {
				return
			}
		}
		sum += v
	})
	return sum, err
}

// eachSample calls fn with every sample line of scrape.
func eachSample(scrape string, fn func(name string, labels map[string]string, v float64)) error {
	for _, line := range strings.Split(scrape, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' {
			continue
		}
		name, labels, v, err := parseSample(line)
		if err != nil {
			return fmt.Errorf("scrape line %q: %w", line, err)
		}
		fn(name, labels, v)
	}
	return nil
}

// parseSample parses `name{k="v",...} value [timestamp]`.
func parseSample(line string) (name string, labels map[string]string, v float64, err error) {
	end := strings.IndexAny(line, "{ ")
	if end <= 0 {
		return "", nil, 0, fmt.Errorf("no name and value")
	}
	name, rest := line[:end], line[end:]
	labels = map[string]string{}
	if rest[0] == '{' {
		if rest, err = parseLabels(rest[1:], labels); err != nil {
			return "", nil, 0, err
		}
	}
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return "", nil, 0, fmt.Errorf("no value")
	}
	if v, err = strconv.ParseFloat(fields[0], 64); err != nil {
		return "", nil, 0, err
	}
	return name, labels, v, nil
}

// parseLabels reads `k="v",...}` into labels and returns what follows the
// closing brace. Values may hold \\, \" and \n escapes.
func parseLabels(s string, labels map[string]string) (string, error) {
	for {
		s = strings.TrimLeft(s, " ,")
		if s == "" {
			return "", fmt.Errorf("unterminated labels")
		}
		if s[0] == '}' {
			return s[1:], nil
		}
		eq := strings.Index(s, `="`)
		if eq <= 0 {
			return "", fmt.Errorf("malformed label at %q", s)
		}
		key := s[:eq]
		s = s[eq+2:]
		var val strings.Builder
		closed := false
		for i := 0; i < len(s); i++ {
			switch c := s[i]; {
			case c == '\\' && i+1 < len(s):
				i++
				if s[i] == 'n' {
					val.WriteByte('\n')
				} else {
					val.WriteByte(s[i])
				}
			case c == '"':
				s, closed = s[i+1:], true
			default:
				val.WriteByte(c)
			}
			if closed {
				break
			}
		}
		if !closed {
			return "", fmt.Errorf("unterminated value of label %s", key)
		}
		labels[key] = val.String()
	}
}
