package kind

import (
	"bufio"
	"fmt"
	"maps"
	"strconv"
	"strings"
)

// The kind tests read the coordinator's and the operator's metrics in the
// Prometheus text format, fetched from inside the cluster (a pod of a
// namespace labelled runnel.stream/scrape=enabled running `otlpsink -get`).

// Sample is one series' value in a scrape.
type Sample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

// Scrape is the samples of one or more scrapes.
type Scrape []Sample

// ParseScrape reads the Prometheus text exposition format: comment lines
// and blank lines are skipped, every other line is a sample, an optional
// timestamp after its value is ignored.
func ParseScrape(text string) (Scrape, error) {
	var out Scrape
	sc := bufio.NewScanner(strings.NewReader(text))
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		s, err := parseSample(line)
		if err != nil {
			return nil, fmt.Errorf("line %d %q: %w", n, line, err)
		}
		out = append(out, s)
	}
	return out, sc.Err()
}

func parseSample(line string) (Sample, error) {
	s := Sample{Labels: map[string]string{}}
	i := strings.IndexAny(line, "{ \t")
	if i <= 0 {
		return s, fmt.Errorf("no value")
	}
	s.Name, line = line[:i], line[i:]
	if line[0] == '{' {
		line = line[1:]
		for {
			line = strings.TrimLeft(line, " \t,")
			if line == "" {
				return s, fmt.Errorf("unterminated labels")
			}
			if line[0] == '}' {
				line = line[1:]
				break
			}
			eq := strings.IndexByte(line, '=')
			if eq <= 0 || len(line) < eq+2 || line[eq+1] != '"' {
				return s, fmt.Errorf("malformed label at %q", line)
			}
			key := strings.TrimSpace(line[:eq])
			line = line[eq+2:]
			var v strings.Builder
			closed := false
			for j := 0; j < len(line); j++ {
				c := line[j]
				if c == '\\' && j+1 < len(line) {
					j++
					switch line[j] {
					case 'n':
						v.WriteByte('\n')
					default:
						v.WriteByte(line[j])
					}
					continue
				}
				if c == '"' {
					line = line[j+1:]
					closed = true
					break
				}
				v.WriteByte(c)
			}
			if !closed {
				return s, fmt.Errorf("unterminated value of label %q", key)
			}
			s.Labels[key] = v.String()
		}
	}
	f := strings.Fields(line)
	if len(f) == 0 || len(f) > 2 {
		return s, fmt.Errorf("want a value and an optional timestamp, have %q", line)
	}
	v, err := strconv.ParseFloat(f[0], 64)
	if err != nil {
		return s, err
	}
	s.Value = v
	return s, nil
}

// matches reports whether s has every label of want with its value.
func (s Sample) matches(want map[string]string) bool {
	for k, v := range want {
		if s.Labels[k] != v {
			return false
		}
	}
	return true
}

// Find is the samples named name that have every label of want.
func (sc Scrape) Find(name string, want map[string]string) Scrape {
	var out Scrape
	for _, s := range sc {
		if s.Name == name && s.matches(want) {
			out = append(out, s)
		}
	}
	return out
}

// Sum is the sum of the values of Find(name, want).
func (sc Scrape) Sum(name string, want map[string]string) float64 {
	var v float64
	for _, s := range sc.Find(name, want) {
		v += s.Value
	}
	return v
}

// Max is the largest value of Find(name, want), false when there is none.
func (sc Scrape) Max(name string, want map[string]string) (float64, bool) {
	found := sc.Find(name, want)
	if len(found) == 0 {
		return 0, false
	}
	v := found[0].Value
	for _, s := range found[1:] {
		v = max(v, s.Value)
	}
	return v, true
}

// Has reports whether a sample is named name.
func (sc Scrape) Has(name string) bool { return len(sc.Find(name, nil)) > 0 }

// CountSeries is the number of samples whose name starts with one of
// prefixes.
func (sc Scrape) CountSeries(prefixes ...string) int {
	n := 0
	for _, s := range sc {
		for _, p := range prefixes {
			if strings.HasPrefix(s.Name, p) {
				n++
				break
			}
		}
	}
	return n
}

// labels is a label set built from key, value pairs.
func labels(kv ...string) map[string]string {
	m := make(map[string]string, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return m
}

// with is m plus the pairs kv.
func with(m map[string]string, kv ...string) map[string]string {
	out := maps.Clone(m)
	if out == nil {
		out = map[string]string{}
	}
	maps.Copy(out, labels(kv...))
	return out
}
