// Command inline is the inline rill: a source that writes one value from
// its config, repeat times.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"runnel.stream/runnel/rills/internal/rill"
)

type config struct {
	Value  json.RawMessage `json:"value"`
	Repeat *int            `json:"repeat"`
}

func main() {
	os.Exit(run(rill.ConfigPath, os.Stdout, os.Stderr))
}

func run(configPath string, stdout, stderr io.Writer) int {
	if err := write(configPath, stdout); err != nil {
		fmt.Fprintf(stderr, "inline: %v\n", err)
		return 1
	}
	return 0
}

func write(configPath string, stdout io.Writer) error {
	var cfg config
	if err := rill.ReadConfig(configPath, &cfg); err != nil {
		return err
	}
	if len(cfg.Value) == 0 {
		return errors.New("config: value is required")
	}
	repeat := 1
	if cfg.Repeat != nil {
		repeat = *cfg.Repeat
	}
	if repeat < 0 {
		return fmt.Errorf("config: repeat is %d, want 0 or more", repeat)
	}
	text, err := render(cfg.Value)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(stdout)
	for range repeat {
		if _, err := w.Write(text); err != nil {
			return err
		}
	}
	return w.Flush()
}

// render gives a string value as it is (its own lines) and any other value
// as compact JSON, ending in LF either way.
func render(v json.RawMessage) ([]byte, error) {
	var s string
	if err := json.Unmarshal(v, &s); err == nil {
		b := []byte(s)
		if len(b) == 0 || b[len(b)-1] != '\n' {
			b = append(b, '\n')
		}
		return b, nil
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, v); err != nil {
		return nil, fmt.Errorf("config: value: %w", err)
	}
	buf.WriteByte('\n')
	return buf.Bytes(), nil
}
